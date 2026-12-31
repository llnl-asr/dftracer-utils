// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/big_endian.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/hs_scan.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/duql/substr_simd.h>
#include <pcre2.h>

#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
#include <hs.h>
#endif

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <string>
#include <utility>

namespace dftracer::utils::duql {

using namespace detail;

namespace detail {

struct RegexCode {
    pcre2_code* code = nullptr;
    // The ASCII classes, which are faster and give the same answers for a value
    // that is all ASCII. Null when the pattern has no class.
    pcre2_code* ascii_code = nullptr;
    std::size_t groups = 0;
    // What `bytes_pattern` compiles, at its first use.
    dstd::String source;
    bool whole = false;
    std::once_flag bytes_once;
    PatternPtr bytes;
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    hs_database_t* hs = nullptr;
    std::uint64_t hs_id = 0;
    // Whether every value is valid for Vectorscan, UTF-8 or not.
    bool any_bytes = false;
    bool ascii_only = false;
    // ^ matches after a newline that ends the value; not so in Vectorscan.
    bool multiline = false;
    bool gap = false;
#endif
    ~RegexCode() {
        pcre2_code_free(code);
        pcre2_code_free(ascii_code);
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
        hs_free_database(hs);
#endif
    }
};

}  // namespace detail

namespace {

constexpr std::uint32_t MATCH_LIMIT = 1'000'000;
constexpr std::uint32_t DEPTH_LIMIT = 10'000;
constexpr std::size_t JIT_STACK_MAX = 1 << 20;

dstd::String folded(dstd::StringView s) {
    dstd::String out(s);
    for (char& c : out) c = fold(c);
    return out;
}

}  // namespace

namespace {

// Scans a regex in the duql dialect: refuses what RE2, PCRE2 and Vectorscan
// do not share, and collects literals every match contains.
class DialectScan {
   public:
    explicit DialectScan(dstd::StringView p) : p_(p) {}

    dstd::Optional<PatternError> run() {
        branches_ = alternation();
        if (error_) return error_;
        if (i_ < p_.size()) fail("unbalanced ')'");
        return error_;
    }

    dstd::Vector<dstd::String> literals() {
        if (icase_ || branches_ || rare_) return {};
        std::sort(
            found_.begin(), found_.end(),
            [](const auto& a, const auto& b) { return a.size() > b.size(); });
        if (found_.size() > 2) found_.resize(2);
        return found_;
    }

    // Whether the pattern has a form that only PCRE2 reads right, such as \cX,
    // an octal escape or an empty \Q\E. It gives no literal, and no other
    // reader of the pattern text may be asked about it.
    bool rare() const { return rare_; }

    // Whether the pattern ignores case, in part or all of it.
    bool ignores_case() const { return icase_; }

    // Whether a ^ may match after a newline, in part or all of the pattern.
    bool multiline() const { return multiline_; }

   private:
    dstd::StringView p_;
    std::size_t i_ = 0;
    dstd::Optional<PatternError> error_;
    dstd::Vector<dstd::String> found_;
    dstd::String run_;
    bool icase_ = false;
    bool multiline_ = false;
    bool branches_ = false;
    bool rare_ = false;

    void fail(dstd::String msg) {
        if (!error_) error_ = PatternError{std::move(msg), i_};
    }

    void end_run() {
        if (!run_.empty()) found_.push_back(std::move(run_));
        run_.clear();
    }

    // Whether the alternation had more than one branch.
    bool alternation() {
        bool branches = false;
        sequence();
        while (!error_ && i_ < p_.size() && p_[i_] == '|') {
            branches = true;
            end_run();
            ++i_;
            sequence();
        }
        end_run();
        return branches;
    }

    void sequence() {
        while (!error_ && i_ < p_.size() && p_[i_] != '|' && p_[i_] != ')') {
            if (p_[i_] == '(') {
                // A group's literals are required only when the group is.
                end_run();
                const std::size_t before = found_.size();
                group();
                if (error_) return;
                if (quantifier() == 0) found_.resize(before);
                continue;
            }
            dstd::String lit;
            const bool literal = atom(lit);
            if (error_) return;
            const auto q = quantifier();
            if (error_) return;
            if (literal && q == 1) {
                run_ += lit;
            } else {
                end_run();
                if (literal && q == 2) found_.push_back(lit);
            }
        }
    }

    // The end of the {n}, {n,}, {,m} or {n,m} at `at`, or 0 for none: the rule
    // of PCRE2, which takes blanks in it and reads any other brace as text.
    // `optional` tells whether it allows no copy at all.
    std::size_t repeat_end(std::size_t at, bool& optional) {
        std::size_t i = at + 1;
        const auto skip_all = [&](auto is) {
            const std::size_t from = i;
            while (i < p_.size() && is(p_[i])) ++i;
            return p_.substr(from, i - from);
        };
        const auto blank = [](char c) { return c == ' ' || c == '\t'; };
        bool blanks = !skip_all(blank).empty();
        const dstd::StringView low = skip_all(dstd::is_ascii_digit);
        blanks |= !skip_all(blank).empty();
        bool number = !low.empty();
        if (i < p_.size() && p_[i] == ',') {
            ++i;
            blanks |= !skip_all(blank).empty();
            number |= !skip_all(dstd::is_ascii_digit).empty();
            blanks |= !skip_all(blank).empty();
        }
        if (!number || i >= p_.size() || p_[i] != '}') return 0;
        if (blanks || low.empty()) rare_ = true;
        optional = low.find_first_not_of('0') == dstd::StringView::npos;
        return i + 1;
    }

    // 0: none or optional (?, *, {0,...}); 1: exactly once; 2: at least once.
    int quantifier() {
        if (i_ >= p_.size()) return 1;
        int q = 1;
        const char c = p_[i_];
        if (c == '*' || c == '?') {
            q = 0;
            ++i_;
        } else if (c == '+') {
            q = 2;
            ++i_;
        } else if (c == '{') {
            bool optional = false;
            const std::size_t end = repeat_end(i_, optional);
            if (end == 0) return 1;
            q = optional ? 0 : 2;
            i_ = end;
        } else {
            return 1;
        }
        if (i_ < p_.size() && p_[i_] == '+') fail("possessive quantifier");
        if (i_ < p_.size() && p_[i_] == '?') ++i_;
        return q;
    }

    // Consumes one atom; returns whether it is a literal (its text in `lit`).
    bool atom(dstd::String& lit) {
        const char c = p_[i_];
        if (c == '[') {
            char_class();
            return false;
        }
        if (c == '\\') return escape(lit);
        if (c == '.' || c == '^' || c == '$') {
            ++i_;
            return false;
        }
        bool optional;
        if (c == '*' || c == '+' || c == '?' ||
            (c == '{' && repeat_end(i_, optional) != 0)) {
            fail("quantifier without a target");
            return false;
        }
        if (c == '{') rare_ = true;
        const std::size_t start = i_;
        i_ = next_char(p_, i_);
        lit.assign(p_.substr(start, i_ - start));
        return true;
    }

    // Moves past up to `most` characters that `is` accepts.
    template <class Is>
    void skip(std::size_t most, Is is) {
        for (; most > 0 && i_ < p_.size() && is(p_[i_]); --most) ++i_;
    }

    void skip_char() {
        if (i_ < p_.size()) i_ = next_char(p_, i_);
    }

    // Moves past "{...}", in which only PCRE2 takes blanks. An unclosed brace
    // is an error of PCRE2.
    void skip_braces() {
        const std::size_t end = std::min(p_.find('}', i_), p_.size() - 1) + 1;
        if (p_.substr(i_, end - i_).find_first_of(" \t") !=
            dstd::StringView::npos)
            rare_ = true;
        i_ = end;
    }

    bool escape(dstd::String& lit) {
        if (i_ + 1 >= p_.size()) {
            fail("trailing '\\'");
            return false;
        }
        const char e = p_[i_ + 1];
        if (e >= '1' && e <= '9') {
            fail("backreference");
            return false;
        }
        switch (e) {
            case 'g':
            case 'k':
                fail("backreference");
                return false;
            case 'C':
                fail("\\C");
                return false;
            case 'K':
                fail("\\K (reset match start)");
                return false;
            case 'G':
                fail("\\G");
                return false;
            case 'Q':
                lit.assign(quoted());
                return !lit.empty();
            default:
                break;
        }
        const std::size_t start = i_ + 1;
        i_ += 2;
        const bool braces = i_ < p_.size() && p_[i_] == '{';
        switch (e) {
            case 'E':
                rare_ = true;
                break;
            case 'c':
                rare_ = true;
                skip_char();
                break;
            case '0':
                rare_ = true;
                skip(2, [](char c) { return c >= '0' && c <= '7'; });
                break;
            case 'o':
                rare_ = true;
                if (braces) skip_braces();
                break;
            case 'N':
                // \N{2} is a quantifier, \N{U+41} a character.
                if (braces && p_.substr(i_).find('+') < p_.find('}', i_) - i_) {
                    rare_ = true;
                    skip_braces();
                }
                break;
            case 'p':
            case 'P':
                if (braces)
                    skip_braces();
                else
                    skip_char();
                break;
            case 'x':
                if (braces) {
                    skip_braces();
                    break;
                }
                skip(2, dstd::is_ascii_xdigit);
                if (i_ - start != 3) rare_ = true;
                break;
            default:
                if (dstd::is_ascii_alnum(e)) break;
                i_ = next_char(p_, start);
                if (i_ - start != 1) rare_ = true;
                lit.assign(p_.substr(start, i_ - start));
                return true;
        }
        return false;
    }

    // The text of the \Q...\E at i_, or of a \Q that nothing ends.
    dstd::StringView quoted() {
        const std::size_t start = i_ + 2;
        const std::size_t end = std::min(p_.find("\\E", start), p_.size());
        i_ = std::min(end + 2, p_.size());
        if (end == start) rare_ = true;
        return p_.substr(start, end - start);
    }

    // The end of the [:name:], [.x.] or [=x=] at `at`, or 0 for none: the rule
    // of PCRE2, which takes other text after "[:" as members of the class.
    std::size_t posix_end(std::size_t at) const {
        const char mark = at + 1 < p_.size() ? p_[at + 1] : '\0';
        if (mark != ':' && mark != '.' && mark != '=') return 0;
        for (std::size_t i = at + 2; i + 1 < p_.size(); ++i) {
            const char c = p_[i];
            const char next = p_[i + 1];
            if (c == '\\' && (next == ']' || next == '\\'))
                ++i;
            else if (c == ']' || (c == '[' && next == mark))
                return 0;
            else if (c == mark && next == ']')
                return i + 2;
        }
        return 0;
    }

    void char_class() {
        ++i_;
        bool negated = false;
        while (i_ < p_.size()) {
            if (p_.substr(i_, 2) == "\\E") {
                rare_ = true;
                i_ += 2;
            } else if (p_.substr(i_, 4) == "\\Q\\E") {
                rare_ = true;
                i_ += 4;
            } else if (p_[i_] == '^' && !negated) {
                negated = true;
                ++i_;
            } else {
                break;
            }
        }
        if (i_ < p_.size() && p_[i_] == ']') ++i_;
        while (i_ < p_.size() && p_[i_] != ']') {
            const dstd::StringView two = p_.substr(i_, 2);
            if (two == "\\Q") {
                rare_ = true;
                quoted();
            } else if (p_[i_] == '\\') {
                if (two == "\\c" || two == "\\E") rare_ = true;
                i_ = std::min<std::size_t>(i_ + (two == "\\c" ? 3 : 2),
                                           p_.size());
            } else {
                const std::size_t end = p_[i_] == '[' ? posix_end(i_) : 0;
                i_ = end != 0 ? end : i_ + 1;
            }
        }
        if (i_ >= p_.size()) {
            fail("unterminated character class");
            return;
        }
        ++i_;
    }

    void group() {
        const std::size_t open = i_;
        ++i_;
        if (i_ < p_.size() && p_[i_] == '*') {
            fail("verb '(*'");
            return;
        }
        if (i_ < p_.size() && p_[i_] == '?') {
            ++i_;
            if (!group_prefix(open)) return;
        }
        if (error_) return;
        const std::size_t before = found_.size();
        const bool branches = alternation();
        if (branches) found_.resize(before);
        if (error_) return;
        if (i_ >= p_.size() || p_[i_] != ')') {
            i_ = open;
            fail("unterminated group");
            return;
        }
        ++i_;
    }

    // After "(?": a non-capturing group, a named group or inline options.
    // Returns false when the group ended here (options alone).
    bool group_prefix(std::size_t open) {
        if (i_ >= p_.size()) {
            fail("unterminated group");
            return false;
        }
        const char c = p_[i_];
        if (c == ':') {
            ++i_;
            return true;
        }
        if (c == 'P' && i_ + 1 < p_.size() && p_[i_ + 1] == '<') ++i_;
        if (p_[i_] == '<' && i_ + 1 < p_.size() && p_[i_ + 1] != '=' &&
            p_[i_ + 1] != '!') {
            const auto close = p_.find('>', i_);
            if (close == dstd::StringView::npos) {
                fail("unterminated group name");
                return false;
            }
            i_ = close + 1;
            return true;
        }
        if (c == '=' || c == '!' || c == '<') {
            i_ = open;
            fail("lookaround");
            return false;
        }
        if (c == '>') {
            i_ = open;
            fail("atomic group");
            return false;
        }
        if (c == 'R' || c == '&' || c == '+' || dstd::is_ascii_digit(c) ||
            (c == 'P' && i_ + 1 < p_.size() &&
             (p_[i_ + 1] == '>' || p_[i_ + 1] == '='))) {
            i_ = open;
            fail("recursion or backreference");
            return false;
        }
        if (c == 'C') {
            i_ = open;
            fail("callout");
            return false;
        }
        bool off = false;
        while (i_ < p_.size() && p_[i_] != ')' && p_[i_] != ':') {
            const char f = p_[i_];
            if (f == '-') {
                off = true;
            } else if (f == 'i' || f == 'm' || f == 's') {
                if (f == 'i' && !off) icase_ = true;
                if (f == 'm' && !off) multiline_ = true;
            } else {
                fail(dstd::fmt<"inline option '{}'">(f));
                return false;
            }
            ++i_;
        }
        if (i_ >= p_.size()) {
            fail("unterminated group");
            return false;
        }
        if (p_[i_] == ':') {
            ++i_;
            return true;
        }
        ++i_;
        return false;
    }
};

struct ThreadMatch {
    pcre2_match_context* context = nullptr;
    pcre2_jit_stack* stack = nullptr;
    pcre2_match_data* data = nullptr;
    std::size_t pairs = 0;

    ThreadMatch() {
        context = pcre2_match_context_create(nullptr);
        pcre2_set_match_limit(context, MATCH_LIMIT);
        pcre2_set_depth_limit(context, DEPTH_LIMIT);
        stack = pcre2_jit_stack_create(32 * 1024, JIT_STACK_MAX, nullptr);
        if (stack) pcre2_jit_stack_assign(context, nullptr, stack);
    }
    ~ThreadMatch() {
        pcre2_match_data_free(data);
        pcre2_jit_stack_free(stack);
        pcre2_match_context_free(context);
    }
    ThreadMatch(const ThreadMatch&) = delete;
    ThreadMatch& operator=(const ThreadMatch&) = delete;

    pcre2_match_data* for_groups(std::size_t groups) {
        if (!data || pairs < groups + 1) {
            pcre2_match_data_free(data);
            pairs = std::max<std::size_t>(groups + 1, 16);
            data = pcre2_match_data_create(static_cast<std::uint32_t>(pairs),
                                           nullptr);
        }
        return data;
    }
};

ThreadMatch& thread_match() {
    thread_local ThreadMatch tm;
    return tm;
}

// One value under a regex, on the code that is fastest for it.
class ValueMatch {
   public:
    ValueMatch(const RegexCode& code, dstd::StringView s,
               ThreadMatch& tm = thread_match())
        : s_(s),
          code_(code.ascii_code && dstd::is_ascii(s) ? code.ascii_code
                                                     : code.code),
          context_(tm.context),
          md_(tm.for_groups(code.groups)) {}

    /// The first match from `offset` on, one that is not empty at `offset`
    /// itself when `advance`.
    MatchResult at(std::size_t offset, bool advance = false) {
        const int rc = pcre2_match(
            code_, reinterpret_cast<PCRE2_SPTR>(s_.data()), s_.size(), offset,
            advance ? PCRE2_NOTEMPTY_ATSTART : 0, md_, context_);
        if (rc >= 0) return MatchResult::Yes;
        if (rc == PCRE2_ERROR_NOMATCH) return MatchResult::No;
        return MatchResult::Limit;
    }

    /// The group bounds of the last match.
    const PCRE2_SIZE* bounds() const { return pcre2_get_ovector_pointer(md_); }

   private:
    dstd::StringView s_;
    const pcre2_code* code_;
    pcre2_match_context* context_;
    pcre2_match_data* md_;
};

bool has_required(const CompiledPattern& p, dstd::StringView s) {
    for (const auto& lit : p.required)
        if (find(s, lit, false) < 0) return false;
    return true;
}

bool scan_utf8(dstd::StringView s, bool& wide);

// Whether `pattern` has a class that PCRE2_UCP widens: \w \d \s \b, their
// negations or a POSIX class. True too for such text in \Q...\E.
bool has_class(dstd::StringView pattern) {
    constexpr dstd::StringView CLASS_ESCAPES = "wWdDsSbB";
    for (std::size_t i = 0; i + 1 < pattern.size(); ++i) {
        const char next = pattern[i + 1];
        if (pattern[i] == '[' && next == ':') return true;
        if (pattern[i] != '\\') continue;
        if (CLASS_ESCAPES.find(next) != dstd::StringView::npos) return true;
        ++i;
    }
    return false;
}

// `pattern` with [:lower:] and [:upper:] spelled \p{Ll} and \p{Lu}. Under
// PCRE2_UCP they are the same class, but only \p{..} matches both cases when
// the pattern ignores case.
dstd::String spell_cased_classes(dstd::StringView pattern) {
    struct Spelling {
        dstd::StringView posix;
        dstd::StringView property;
    };
    static constexpr Spelling SPELLINGS[] = {
        {"[:lower:]", "\\p{Ll}"},
        {"[:^lower:]", "\\P{Ll}"},
        {"[:upper:]", "\\p{Lu}"},
        {"[:^upper:]", "\\P{Lu}"},
    };
    dstd::String out;
    out.reserve(pattern.size());
    while (!pattern.empty()) {
        std::size_t taken = 1;
        if (pattern.starts_with("\\Q"))
            taken = std::min(pattern.find("\\E"), pattern.size());
        else if (pattern.starts_with("\\c"))
            taken = std::min<std::size_t>(3, pattern.size());
        else if (pattern[0] == '\\')
            taken = std::min<std::size_t>(2, pattern.size());
        dstd::StringView text = pattern.substr(0, taken);
        for (const auto& s : SPELLINGS) {
            if (!pattern.starts_with(s.posix)) continue;
            taken = s.posix.size();
            text = s.property;
        }
        out += text;
        pattern.remove_prefix(taken);
    }
    return out;
}

#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
int hit(unsigned, unsigned long long, unsigned long long, unsigned, void* ctx) {
    *static_cast<bool*>(ctx) = true;
    return 1;
}

// Vectorscan and PCRE2 disagree outside ASCII on properties, \X, the classes,
// \h, \v and the case of some letters (U+017F is an s, U+212A a k), so such a
// pattern keeps a non-ASCII value on PCRE2. A property with case folding
// differs in ASCII too and never uses Vectorscan.
enum class HsUse { All, AsciiOnly, Never };

// Whether `pattern` has an unbounded dot gap (`.*`, `.+`, `.{n,}`), the shape
// on which Vectorscan beats the PCRE2 JIT on long values; on alternations and
// classes the JIT stays ahead at every length measured (benchmarks.md).
bool has_dot_gap(dstd::StringView pattern) {
    bool in_class = false;
    for (std::size_t i = 0; i < pattern.size(); ++i) {
        const char c = pattern[i];
        if (c == '\\') {
            ++i;
        } else if (in_class) {
            in_class = c != ']';
        } else if (c == '[') {
            in_class = true;
        } else if (c == '.' && i + 1 < pattern.size() &&
                   (pattern[i + 1] == '*' || pattern[i + 1] == '+' ||
                    pattern[i + 1] == '{')) {
            return true;
        }
    }
    return false;
}

// Whether `pattern` can match a letter with a case outside ASCII: s, k or one
// that is not ASCII. Vectorscan folds an ASCII letter inside ASCII only. True
// when in doubt.
bool folds_past_ascii(dstd::StringView pattern) {
    constexpr dstd::StringView WIDE_CASE = "sSkK";
    constexpr dstd::StringView NUMBERED = "0123456789xocN";
    for (std::size_t i = 0; i < pattern.size(); ++i) {
        const char c = pattern[i];
        if (static_cast<unsigned char>(c) >= 0x80 ||
            WIDE_CASE.find(c) != dstd::StringView::npos)
            return true;
        if (i + 1 == pattern.size()) break;
        const char next = pattern[i + 1];
        if (c == '\\') {
            if (NUMBERED.find(next) != dstd::StringView::npos) return true;
        } else if (c == '-' && i > 0) {
            const char low = pattern[i - 1];
            if (next == '\\' || (i > 1 && pattern[i - 2] == '\\')) return true;
            for (const char wide : WIDE_CASE)
                if (low <= wide && wide <= next) return true;
        }
    }
    return false;
}

// `icase` when the pattern ignores case in any part of it.
HsUse hs_use(dstd::StringView pattern, bool icase, bool bytes) {
    constexpr dstd::StringView BLANKS = "hHvV";
    bool props = false;
    bool blanks = false;
    for (std::size_t i = 0; i + 1 < pattern.size(); ++i) {
        if (pattern[i] != '\\') continue;
        const char next = pattern[++i];
        props |= next == 'p' || next == 'P' || next == 'X';
        blanks |= BLANKS.find(next) != dstd::StringView::npos;
    }
    if (props && (icase || bytes)) return HsUse::Never;
    if (bytes) return HsUse::All;
    return props || blanks || has_class(pattern) ||
                   (icase && folds_past_ascii(pattern))
               ? HsUse::AsciiOnly
               : HsUse::All;
}

hs_database_t* compile_hs(dstd::StringView pattern, bool icase, bool whole,
                          bool bytes) {
    if (pattern.find('\0') != dstd::StringView::npos) return nullptr;
    unsigned flags = HS_FLAG_SINGLEMATCH | HS_FLAG_ALLOWEMPTY;
    if (!bytes) flags |= HS_FLAG_UTF8;
    if (icase) flags |= HS_FLAG_CASELESS;
    dstd::String text(pattern);
    if (whole) text = dstd::fmt<"\\A(?:{})\\z">(text);
    hs_database_t* db = nullptr;
    hs_compile_error_t* err = nullptr;
    if (hs_compile(text.c_str(), flags, HS_MODE_BLOCK, nullptr, &db, &err) !=
        HS_SUCCESS) {
        hs_free_compile_error(err);
        return nullptr;
    }
    return db;
}

bool hs_match(const RegexCode& code, dstd::StringView s, MatchResult& out) {
    bool found = false;
    const hs_error_t rc = hs_scan_sized(code.hs, code.hs_id, s, hit, &found);
    if (rc != HS_SUCCESS && rc != HS_SCAN_TERMINATED) return false;
    out = found ? MatchResult::Yes : MatchResult::No;
    return true;
}

bool hs_allowed(const RegexCode& code, dstd::StringView s) {
    if (s.size() > UINT32_MAX) return false;
    if (code.multiline && s.ends_with('\n')) return false;
    bool wide;
    return code.any_bytes || (scan_utf8(s, wide) && !(wide && code.ascii_only));
}

// A PCRE2 match that reached its work limit, again on Vectorscan for the
// exact result when the value allows it.
DFTRACER_UTILS_NOINLINE MatchResult exact_after_limit(const RegexCode& rc,
                                                      dstd::StringView s) {
    MatchResult r;
    if (rc.hs && hs_allowed(rc, s) && hs_match(rc, s, r)) return r;
    return MatchResult::Limit;
}
#endif

PatternPtr make(CompiledPattern p) {
    return dstd::make_shared<const CompiledPattern>(std::move(p));
}

}  // namespace

PatternResult compile_like(dstd::StringView pattern, bool icase,
                           dstd::Optional<char> escape) {
    dstd::Vector<GlobToken> toks;
    // GCC fuses the two tests of an optional into a branch on its unset
    // payload, which Valgrind reports. The volatile read keeps the payload on
    // the branch where it is set.
    int esc = -1;
    if (escape.has_value()) {
        const volatile char set = *escape;
        esc = set;
    }
    for (std::size_t i = 0; i < pattern.size(); ++i) {
        const char c = pattern[i];
        if (c == esc) {
            if (i + 1 >= pattern.size() ||
                (pattern[i + 1] != '%' && pattern[i + 1] != '_' &&
                 pattern[i + 1] != esc))
                return dftracer::utils::dstd::Unexpected(PatternError{
                    "the escape character must precede '%', '_' or itself", i});
            toks.push_back({GlobKind::Literal, pattern[++i]});
        } else if (c == '%') {
            if (toks.empty() || toks.back().kind != GlobKind::AnyRun)
                toks.push_back({GlobKind::AnyRun});
        } else if (c == '_') {
            toks.push_back({GlobKind::AnyOne});
        } else {
            toks.push_back({GlobKind::Literal, c});
        }
    }
    CompiledPattern p;
    p.icase = icase;
    dstd::Vector<dstd::String> runs(1);
    bool any_one = false;
    for (const GlobToken& t : toks) {
        if (t.kind == GlobKind::Literal) {
            runs.back() += icase ? fold(t.ch) : t.ch;
        } else {
            any_one |= t.kind == GlobKind::AnyOne;
            if (!runs.back().empty()) runs.emplace_back();
        }
    }
    if (runs.back().empty()) runs.pop_back();
    if (!icase)
        for (const auto& r : runs)
            if (p.required.empty() || r.size() > p.required[0].size())
                p.required = {r};
    const bool starts_run =
        !toks.empty() && toks.front().kind == GlobKind::AnyRun;
    const bool ends_run = !toks.empty() && toks.back().kind == GlobKind::AnyRun;
    if (icase)
        for (auto& t : toks)
            if (t.kind == GlobKind::Literal) t.ch = fold(t.ch);
    if (any_one) {
        p.kind = Kind::Glob;
        p.glob = std::move(toks);
        p.segments = std::move(runs);
    } else if (runs.empty()) {
        p.kind = starts_run ? Kind::Contains : Kind::Exact;
    } else if (runs.size() == 1 && !starts_run && !ends_run) {
        p.kind = Kind::Exact;
        p.literal = std::move(runs[0]);
    } else if (runs.size() == 1 && !starts_run) {
        p.kind = Kind::Prefix;
        p.literal = std::move(runs[0]);
    } else if (runs.size() == 1 && !ends_run) {
        p.kind = Kind::Suffix;
        p.literal = std::move(runs[0]);
    } else if (runs.size() == 1) {
        p.kind = Kind::Contains;
        p.literal = std::move(runs[0]);
    } else {
        p.kind = Kind::Segments;
        p.glob = std::move(toks);
        p.segments = std::move(runs);
        p.anchored_start = !starts_run;
        p.anchored_end = !ends_run;
    }
    return make(std::move(p));
}

PatternResult compile_contains(dstd::StringView text, bool icase) {
    CompiledPattern p;
    p.kind = Kind::Contains;
    p.icase = icase;
    p.literal = icase ? folded(text) : dstd::String(text);
    if (!icase && !text.empty()) p.required = {dstd::String(text)};
    return make(std::move(p));
}

PatternResult compile_regex(dstd::StringView pattern, bool icase, bool whole,
                            bool bytes) {
    DialectScan scan(pattern);
    if (auto err = scan.run())
        return dftracer::utils::dstd::Unexpected(PatternError{
            dstd::fmt<"the duql regex dialect has no {}">(err->message),
            err->offset});
    // With (?m), ^ matches after a newline that ends the value too, as in
    // Python.
    std::uint32_t options = PCRE2_NEVER_BACKSLASH_C | PCRE2_ALT_CIRCUMFLEX;
    if (!bytes) options |= PCRE2_UTF | PCRE2_MATCH_INVALID_UTF;
    if (icase) options |= PCRE2_CASELESS;
    if (whole) options |= PCRE2_ANCHORED | PCRE2_ENDANCHORED;
    int err = 0;
    PCRE2_SIZE offset = 0;
    const auto build = [&](dstd::StringView text, std::uint32_t extra) {
        pcre2_code* built =
            pcre2_compile(reinterpret_cast<PCRE2_SPTR>(text.data()),
                          text.size(), options | extra, &err, &offset, nullptr);
        // Without JIT support the interpreter runs; results are the same but
        // for an empty match before a byte that is no UTF-8. Under Valgrind the
        // JIT code lives in anonymous pages that Memcheck cannot attribute, so
        // its reads of the match buffer report as uninitialised.
#ifndef DFTRACER_UTILS_VALGRIND_MODE
        if (built) pcre2_jit_compile(built, PCRE2_JIT_COMPLETE);
#endif
        return built;
    };
    auto code = dstd::make_shared<RegexCode>();
    code->code = build(pattern, 0);
    if (code->code && !bytes && (scan.rare() || has_class(pattern))) {
        code->ascii_code = code->code;
        code->code = build(spell_cased_classes(pattern), PCRE2_UCP);
    }
    if (!code->code) {
        PCRE2_UCHAR buf[256];
        pcre2_get_error_message(err, buf, sizeof(buf));
        return dftracer::utils::dstd::Unexpected(
            PatternError{reinterpret_cast<const char*>(buf), offset});
    }
    std::uint32_t groups = 0;
    pcre2_pattern_info(code->code, PCRE2_INFO_CAPTURECOUNT, &groups);
    code->groups = groups;
    code->source.assign(pattern);
    code->whole = whole;
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    const HsUse use =
        scan.rare() ? HsUse::Never
                    : hs_use(pattern, icase || scan.ignores_case(), bytes);
    if (use != HsUse::Never)
        code->hs = compile_hs(pattern, icase, whole, bytes);
    code->hs_id = next_hs_id();
    code->any_bytes = bytes;
    code->multiline = scan.multiline();
    code->ascii_only = use == HsUse::AsciiOnly;
    code->gap = has_dot_gap(pattern);
#endif
    CompiledPattern p;
    p.kind = Kind::Regex;
    p.icase = icase;
    p.regex = std::move(code);
    if (!icase) p.required = scan.literals();
    return make(std::move(p));
}

const CompiledPattern* bytes_pattern(const CompiledPattern& p) {
    if (p.kind != Kind::Regex) return &p;
    RegexCode& code = *p.regex;
    std::call_once(code.bytes_once, [&] {
        auto built = compile_regex(code.source, p.icase, code.whole, true);
        if (built) code.bytes = std::move(*built);
    });
    return code.bytes.get();
}

namespace {

bool scan_utf8(dstd::StringView s, bool& wide) {
    wide = false;
    const auto* d = reinterpret_cast<const unsigned char*>(s.data());
    const std::size_t n = s.size();
    std::size_t i = detail::ascii_prefix(d, n);
    while (i < n) {
        if (i + 8 <= n) {
            std::uint64_t w;
            std::memcpy(&w, d + i, 8);
            if ((w & 0x8080808080808080ULL) == 0) {
                i += 8;
                continue;
            }
        }
        const unsigned c = d[i];
        if (c < 0x80) {
            ++i;
            continue;
        }
        wide = true;
        const std::size_t len = dstd::utf8_sequence_size(d + i, n - i);
        if (len == 0) return false;
        i += len;
    }
    return true;
}

}  // namespace

bool detail::valid_utf8(dstd::StringView s) {
    bool wide;
    return scan_utf8(s, wide);
}

MatchResult detail::match_regex_pcre2(const CompiledPattern& p,
                                      dstd::StringView s) {
    if (!has_required(p, s)) return MatchResult::No;
    return ValueMatch(*p.regex, s).at(0);
}

MatchResult detail::match_regex(const CompiledPattern& p, dstd::StringView s) {
    if (!has_required(p, s)) return MatchResult::No;
    const RegexCode& rc = *p.regex;
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    if (s.size() >= HS_MIN_VALUE && rc.gap && rc.hs) [[unlikely]] {
        MatchResult r;
        if (hs_allowed(rc, s) && hs_match(rc, s, r)) return r;
    }
#endif
    const MatchResult r = ValueMatch(rc, s).at(0);
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    if (r == MatchResult::Limit) [[unlikely]]
        return exact_after_limit(rc, s);
#endif
    return r;
}

MatchResult extract(const CompiledPattern& p, dstd::StringView s,
                    std::size_t group, dstd::StringView& out) {
    if (p.kind != Kind::Regex || group > p.regex->groups || !has_required(p, s))
        return MatchResult::No;
    ValueMatch m(*p.regex, s);
    const MatchResult r = m.at(0);
    if (r != MatchResult::Yes) return r;
    const PCRE2_SIZE* ov = m.bounds();
    if (ov[2 * group] == PCRE2_UNSET) return MatchResult::No;
    out = s.substr(ov[2 * group], ov[2 * group + 1] - ov[2 * group]);
    return MatchResult::Yes;
}

MatchResult findall(const CompiledPattern& p, dstd::StringView s,
                    std::size_t group,
                    const dstd::Function<void(dstd::StringView)>& fn) {
    if (p.kind != Kind::Regex || group > p.regex->groups || !has_required(p, s))
        return MatchResult::No;
    ValueMatch m(*p.regex, s);
    std::size_t offset = 0;
    bool empty = false;
    bool any = false;
    MatchResult r;
    while ((r = m.at(offset, empty)) == MatchResult::Yes) {
        const PCRE2_SIZE* ov = m.bounds();
        const PCRE2_SIZE* g = ov + 2 * group;
        fn(g[0] == PCRE2_UNSET ? dstd::StringView()
                               : s.substr(g[0], g[1] - g[0]));
        any = true;
        offset = ov[1];
        empty = ov[1] == ov[0];
    }
    if (r == MatchResult::Limit) return r;
    return any ? MatchResult::Yes : MatchResult::No;
}

dstd::Optional<LiteralTest> literal_test(const CompiledPattern& p) {
    switch (p.kind) {
        case Kind::Exact:
            return LiteralTest{LiteralTest::Op::Equals, p.literal, p.icase};
        case Kind::Prefix:
            return LiteralTest{LiteralTest::Op::StartsWith, p.literal, p.icase};
        case Kind::Suffix:
            return LiteralTest{LiteralTest::Op::EndsWith, p.literal, p.icase};
        case Kind::Contains:
            return LiteralTest{LiteralTest::Op::Contains, p.literal, p.icase};
        case Kind::Segments:
        case Kind::Glob:
        case Kind::Regex:
            break;
    }
    return dstd::nullopt;
}

std::size_t capture_count(const CompiledPattern& p) {
    return p.kind == Kind::Regex ? p.regex->groups : 0;
}

dstd::Vector<dstd::Pair<std::size_t, dstd::String>> capture_names(
    const CompiledPattern& p) {
    dstd::Vector<dstd::Pair<std::size_t, dstd::String>> names;
    if (p.kind != Kind::Regex) return names;
    std::uint32_t count = 0, size = 0;
    PCRE2_SPTR table = nullptr;
    pcre2_pattern_info(p.regex->code, PCRE2_INFO_NAMECOUNT, &count);
    pcre2_pattern_info(p.regex->code, PCRE2_INFO_NAMEENTRYSIZE, &size);
    pcre2_pattern_info(p.regex->code, PCRE2_INFO_NAMETABLE, &table);
    for (std::uint32_t i = 0; i < count; ++i) {
        const PCRE2_SPTR e = table + static_cast<std::size_t>(i) * size;
        names.emplace_back(dstd::read_u16_be(e),
                           reinterpret_cast<const char*>(e + 2));
    }
    std::sort(names.begin(), names.end());
    return names;
}

dftracer::utils::dstd::Expected<Substitution, PatternError>
compile_substitution(const CompiledPattern& p, dstd::StringView to) {
    auto fail = [](dstd::String msg, std::size_t at) {
        return dftracer::utils::dstd::Unexpected(
            PatternError{std::move(msg), at});
    };
    if (p.kind != Kind::Regex)
        return fail("a replacement needs a regex pattern", 0);
    const auto names = capture_names(p);
    Substitution sub;
    dstd::String lit;
    auto flush = [&] {
        if (lit.empty()) return;
        sub.pieces.push_back({std::move(lit), 0, false});
        lit.clear();
    };
    auto group = [&](std::size_t g,
                     std::size_t at) -> dstd::Optional<PatternError> {
        if (g > p.regex->groups)
            return PatternError{
                dstd::fmt<"replacement refers to group {} but the pattern has "
                          "{} groups">(g, p.regex->groups),
                at};
        flush();
        sub.pieces.push_back({dstd::String(), g, true});
        return dstd::nullopt;
    };
    constexpr const char* BAD_DOLLAR =
        "'$' must be followed by a group number, {group} or $";
    for (std::size_t i = 0; i < to.size(); ++i) {
        if (to[i] != '$') {
            lit += to[i];
            continue;
        }
        const std::size_t at = i;
        if (i + 1 >= to.size()) return fail(BAD_DOLLAR, at);
        const char c = to[i + 1];
        if (c == '$') {
            lit += '$';
            ++i;
        } else if (dstd::is_ascii_digit(c)) {
            std::size_t g = 0, j = i + 1;
            for (; j < to.size() && dstd::is_ascii_digit(to[j]); ++j)
                g = std::min<std::size_t>(g * 10 + (to[j] - '0'), 1u << 30);
            if (auto e = group(g, at))
                return dftracer::utils::dstd::Unexpected(*e);
            i = j - 1;
        } else if (c == '{') {
            const std::size_t close = to.find('}', i + 2);
            if (close == dstd::StringView::npos || close == i + 2)
                return fail(BAD_DOLLAR, at);
            const dstd::StringView ref = to.substr(i + 2, close - i - 2);
            const bool numeric =
                std::all_of(ref.begin(), ref.end(), dstd::is_ascii_digit);
            std::size_t g = 0;
            if (numeric) {
                for (const char d : ref)
                    g = std::min<std::size_t>(g * 10 + (d - '0'), 1u << 30);
            } else {
                const auto it = std::find_if(
                    names.begin(), names.end(),
                    [&](const auto& n) { return n.second == ref; });
                if (it == names.end())
                    return fail(dstd::fmt<"unknown group name '{}'">(ref), at);
                g = it->first;
            }
            if (auto e = group(g, at))
                return dftracer::utils::dstd::Unexpected(*e);
            i = close;
        } else {
            return fail(BAD_DOLLAR, at);
        }
    }
    flush();
    return sub;
}

MatchResult regex_replace(const CompiledPattern& p, const Substitution& sub,
                          dstd::StringView s, dstd::String& out) {
    out.clear();
    if (p.kind != Kind::Regex || !has_required(p, s)) {
        out.assign(s);
        return MatchResult::No;
    }
    ValueMatch m(*p.regex, s);
    std::size_t copied = 0;
    bool empty = false;
    bool any = false;
    MatchResult r;
    while ((r = m.at(copied, empty)) == MatchResult::Yes) {
        const PCRE2_SIZE* ov = m.bounds();
        out.append(s.substr(copied, ov[0] - copied));
        for (const auto& piece : sub.pieces) {
            if (!piece.is_group) {
                out += piece.text;
            } else if (ov[2 * piece.group] != PCRE2_UNSET) {
                out.append(
                    s.substr(ov[2 * piece.group],
                             ov[2 * piece.group + 1] - ov[2 * piece.group]));
            }
        }
        copied = ov[1];
        empty = ov[1] == ov[0];
        any = true;
    }
    if (r == MatchResult::Limit) return r;
    if (!any) {
        out.assign(s);
        return MatchResult::No;
    }
    out.append(s.substr(copied));
    return MatchResult::Yes;
}

const dstd::Vector<dstd::String>& required_literals(const CompiledPattern& p) {
    return p.required;
}

}  // namespace dftracer::utils::duql
