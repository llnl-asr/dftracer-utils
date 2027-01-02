// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/parser.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/duql/substr_simd.h>
#include <doctest/doctest.h>
#include <simdjson.h>

#include <cstring>
#include <random>
#include <string_view>

using namespace dftracer::utils;

using namespace dftracer::utils::duql;

namespace {

Truth truth(dstd::StringView query, dstd::StringView record) {
    auto ast = parse(query);
    REQUIRE_MESSAGE(ast.has_value(),
                    (ast ? dstd::String() : ast.error().message));
    simdjson::dom::parser p;
    simdjson::dom::element el;
    REQUIRE(p.parse(record.data(), record.size()).get(el) == simdjson::SUCCESS);
    return evaluate_truth(**ast, json::JsonValue(el));
}

dstd::String error_of(dstd::StringView query) {
    auto ast = parse(query);
    REQUIRE_FALSE(ast.has_value());
    return ast.error().message;
}

bool has(dstd::StringView text, dstd::StringView part) {
    return text.find(part) != dstd::String::npos;
}

// Reference SQL LIKE: `%` any run, `_` one UTF-8 character, no escape.
bool like_ref(dstd::StringView p, dstd::StringView s) {
    if (p.empty()) return s.empty();
    if (p[0] == '%')
        for (std::size_t i = 0; i <= s.size(); ++i) {
            if (i > 0 && i < s.size() &&
                (static_cast<unsigned char>(s[i]) & 0xC0) == 0x80)
                continue;
            if (like_ref(p.substr(1), s.substr(i))) return true;
        }
    if (p[0] == '%') return false;
    if (s.empty()) return false;
    if (p[0] == '_') {
        std::size_t n = 1;
        while (n < s.size() &&
               (static_cast<unsigned char>(s[n]) & 0xC0) == 0x80)
            ++n;
        return like_ref(p.substr(1), s.substr(n));
    }
    return p[0] == s[0] && like_ref(p.substr(1), s.substr(1));
}

}  // namespace

TEST_SUITE("duql patterns") {
    TEST_CASE("percent spans newlines") {
        CHECK(truth(R"(m like "a%b")", R"({"m":"a\nb"})") == Truth::Yes);
        CHECK(truth(R"(m like "a%")", R"({"m":"a\n\n"})") == Truth::Yes);
    }

    TEST_CASE("underscore is one UTF-8 character") {
        CHECK(truth(R"(m like "h_")", R"({"m":"hé"})") == Truth::Yes);
        CHECK(truth(R"(m like "h__")", R"({"m":"hé"})") == Truth::No);
        CHECK(truth(R"(m like "%_")", R"({"m":"é"})") == Truth::Yes);
    }

    TEST_CASE("escape") {
        CHECK(truth(R"(m like "50!%" escape "!")", R"({"m":"50%"})") ==
              Truth::Yes);
        CHECK(truth(R"(m like "50!%" escape "!")", R"({"m":"50x"})") ==
              Truth::No);
        CHECK(truth(R"(m like "a!_b" escape "!")", R"({"m":"a_b"})") ==
              Truth::Yes);
        CHECK(truth(R"(m like "a!!" escape "!")", R"({"m":"a!"})") ==
              Truth::Yes);
        CHECK(has(error_of(R"(m like "a!x" escape "!")"), "escape"));
        CHECK(has(error_of(R"(m like "a" escape "!!")"), "one character"));
        CHECK(to_string(**parse(R"(m like "50!%" escape "!")")) ==
              R"(m like "50!%" escape "!")");
    }

    TEST_CASE("no escape character by default") {
        CHECK(truth(R"(m like "a\b")", R"({"m":"a\\b"})") == Truth::Yes);
        CHECK(truth(R"(m like "a\%")", R"({"m":"a\\xyz"})") == Truth::Yes);
    }

    TEST_CASE("ilike folds ASCII; ~* folds Unicode") {
        CHECK(truth(R"(m ilike "%READ%")", R"({"m":"pread64"})") == Truth::Yes);
        CHECK(truth(R"(m ilike "%É%")", R"({"m":"é"})") == Truth::No);
        CHECK(truth(R"(m ~* "É")", R"({"m":"é"})") == Truth::Yes);
        CHECK(truth(R"("READ" in m)", R"({"m":"pread"})") == Truth::Yes);
    }

    TEST_CASE("the regex dialect") {
        for (const char* q :
             {R"(n ~ "(a)\1")", R"q(n ~ "a(?=b)")q", R"q(n ~ "a(?!b)")q",
              R"(n ~ "(?<=a)b")", R"(n ~ "(?<!a)b")", R"q(n ~ "(?>ab)")q",
              R"(n ~ "a*+")", R"(n ~ "a(?R)?")", R"(n ~ "(*UTF)a")",
              R"(n ~ "a\C")", R"(n ~ "(?x)a b")", R"(n ~ "\k<x>")",
              R"q(n ~ "a(?C1)")q"}) {
            CAPTURE(dstd::String(q));
            CHECK(has(error_of(q), "dialect"));
        }
        for (const char* q :
             {R"(n ~ "^a+b*?c{2,3}$")", R"(n ~ "(?i)abc")",
              R"q(n ~ "(?:a|b)")q", R"q(n ~ "(?P<x>a)")q", R"q(n ~ "(?<x>a)")q",
              R"(n ~ "[[:alpha:]]+")", R"(n ~ "\d+\.\d*")", R"(n ~ "\p{L}")",
              R"q(n ~ "(?s:a.b)")q"}) {
            CAPTURE(dstd::String(q));
            CHECK(parse(q).has_value());
        }
        CHECK(has(error_of(R"(n ~ "a(")"), "pattern"));
    }

    TEST_CASE("regex searches; dot is one character") {
        CHECK(truth(R"(name ~ "Send")", R"({"name":"MPI_Send"})") ==
              Truth::Yes);
        CHECK(truth(R"(name ~ "^Send")", R"({"name":"MPI_Send"})") ==
              Truth::No);
        CHECK(truth(R"(m ~ "^h.$")", R"({"m":"hé"})") == Truth::Yes);
        CHECK(truth(R"(name !~ "Send")", R"({"name":"MPI_Recv"})") ==
              Truth::Yes);
    }

    TEST_CASE("the regex classes know the letters of all languages") {
        struct Case {
            const char* pattern;
            const char* value;
            bool hit;
        };
        const dstd::String pad(300, 'x');
        for (const Case& c : {
                 Case{"^\\w+$",
                      "Stra\xC3\x9F"
                      "e",
                      true},
                 Case{"\\W",
                      "Stra\xC3\x9F"
                      "e",
                      false},
                 Case{"^\\d+$", "\xD9\xA0\xD9\xA9", true},
                 Case{"^\\D+$", "\xD9\xA0", false},
                 Case{"^\\s$", "\xC2\xA0", true},
                 Case{"^\\S$", "\xC2\xA0", false},
                 Case{"caf\\b", "caf\xC3\xA9 bar", false},
                 Case{"caf\\B", "caf\xC3\xA9 bar", true},
                 Case{"caf\xC3\xA9\\b", "caf\xC3\xA9 bar", true},
                 Case{"^[[:alpha:]]+$", "\xC3\xA9\xD0\xB6", true},
                 Case{"^[^\\w]+$", "\xC3\xA9", false},
                 Case{"^[[:upper:]]$", "\xC3\x89", true},
                 Case{"^\\w$", "\xC3", false},
             }) {
            CAPTURE(dstd::StringView(c.pattern));
            const auto want = c.hit ? MatchResult::Yes : MatchResult::No;
            for (const bool icase : {false, true}) {
                auto p = compile_regex(c.pattern, icase);
                REQUIRE(p);
                CHECK(match(**p, c.value) == want);
            }
            // A long value with a dot gap goes to the other engine.
            const dstd::StringView body(c.pattern);
            if (!body.starts_with("caf")) continue;
            auto gap = compile_regex(dstd::fmt<"x.*{}">(body), false);
            REQUIRE(gap);
            CHECK(match(**gap, dstd::fmt<"{}{}">(pad, c.value)) == want);
        }
        const char* street =
            "{\"m\":\"Stra\xC3\x9F"
            "e\"}";
        CHECK(truth(R"(m ~ "^\w+$")", street) == Truth::Yes);
        CHECK(truth(R"(m !~ "\W")", street) == Truth::Yes);
        CHECK(truth(R"(m ~* "^STRA\w+$")", street) == Truth::Yes);
        CHECK(truth("extract(m, \"\\w+\") == \"Stra\xC3\x9F"
                    "e\"",
                    street) == Truth::Yes);
    }

    TEST_CASE("the classes give one answer for every ASCII character") {
        // An ASCII value runs on code of its own; the same value after a letter
        // outside ASCII does not.
        for (const char* cls :
             {"\\w",         "\\W",          "\\d",          "\\D",
              "\\s",         "\\S",          "\\b",          "\\B",
              "[[:alnum:]]", "[[:alpha:]]",  "[[:ascii:]]",  "[[:blank:]]",
              "[[:cntrl:]]", "[[:digit:]]",  "[[:graph:]]",  "[[:lower:]]",
              "[[:print:]]", "[[:punct:]]",  "[[:space:]]",  "[[:upper:]]",
              "[[:word:]]",  "[[:xdigit:]]", "[[:^alpha:]]", "[[:^punct:]]",
              "[^\\w]",      "[^\\s\\d]",    "[\\w-]"}) {
            CAPTURE(dstd::StringView(cls));
            for (const bool icase : {false, true}) {
                CAPTURE(icase);
                auto alone = compile_regex(dstd::fmt<"^.?{}">(cls), icase);
                auto behind =
                    compile_regex(dstd::fmt<"^\xC3\xA9 .?{}">(cls), icase);
                REQUIRE(alone);
                REQUIRE(behind);
                for (int a = 0; a < 128; ++a)
                    for (const dstd::StringView rest : {"", "a", " ", "-"}) {
                        dstd::String s(1, static_cast<char>(a));
                        s += rest;
                        CAPTURE(a);
                        CAPTURE(rest);
                        const auto want =
                            match(**behind, dstd::fmt<"\xC3\xA9 {}">(s));
                        // \b at the start sees the space in front.
                        CHECK(match(**alone, s) == want);
                    }
            }
        }
    }

    TEST_CASE("lower and upper match both cases when the case is ignored") {
        const char* small = "\xC3\xA9";
        const char* big = "\xC3\x89";
        for (const char* v : {"a", "A", small, big}) {
            CAPTURE(dstd::StringView(v));
            const bool lower = v[0] == 'a' || dstd::StringView(v) == small;
            const auto one = [&](dstd::StringView pattern, bool icase) {
                CAPTURE(pattern);
                auto p = compile_regex(pattern, icase);
                REQUIRE(p);
                return match(**p, v) == MatchResult::Yes;
            };
            CHECK(one("^[[:lower:]]$", false) == lower);
            CHECK(one("^[^[:^lower:]]$", false) == lower);
            CHECK(one("^[-[:^upper:]]$", false) == lower);
            CHECK(one("^[[:upper:]]$", false) == !lower);
            CHECK(one("^[[:lower:]]$", true));
            CHECK(one("^[[:upper:]]$", true));
            CHECK_FALSE(one("^[[:^lower:]]$", true));
            CHECK(one("^(?i)[[:upper:]]$", false));
            CHECK(one("^(?i:[[:upper:]])$", false));
            CHECK(one("^(?i:x)?[[:upper:]]$", false) == !lower);
        }
        // Not a class: quoted, and behind an escaped bracket.
        auto quoted = compile_regex(R"(^\Q[:lower:]\E\w$)", false);
        REQUIRE(quoted);
        CHECK(match(**quoted, "[:lower:]\xC3\xA9") == MatchResult::Yes);
        auto escaped = compile_regex(R"(^\[[:lower:]\w$)", false);
        CHECK_FALSE(escaped);
        CHECK_FALSE(compile_regex("[:lower:]", false));
    }

    TEST_CASE("a catastrophic pattern is bounded and stable") {
        const dstd::String record =
            dstd::fmt<R"({"s":"{}!"})">(dstd::String(10000, 'a'));
        auto ast = parse(R"(s ~ "^(a|aa)+$")");
        REQUIRE(ast);
        simdjson::dom::parser p;
        simdjson::dom::element el;
        REQUIRE(p.parse(record.data(), record.size()).get(el) ==
                simdjson::SUCCESS);
        const Truth first = evaluate_truth(**ast, json::JsonValue(el));
        CHECK(first != Truth::Yes);
        for (int i = 0; i < 100; ++i)
            CHECK(evaluate_truth(**ast, json::JsonValue(el)) == first);

        const dstd::String value = dstd::fmt<"{}!">(dstd::String(10000, 'a'));
        const dataframe::Series col = dataframe::Series::strings(
            dstd::Vector<dstd::StringView>{value, "aa"});
        const dataframe::Series m = col.str_search("^(a|aa)+$");
        REQUIRE(m.handle());
        const bool null0 = m.is_null(0);
        for (int i = 0; i < 20; ++i) {
            const dataframe::Series again = col.str_search("^(a|aa)+$");
            CHECK(again.is_null(0) == null0);
            CHECK_FALSE(again.is_null(1));
        }
    }

    TEST_CASE("extract") {
        const char* r = R"({"p":"/data/run_17/out.h5"})";
        CHECK(truth(R"q(extract(p, "run_([0-9]+)", 1) == "17")q", r) ==
              Truth::Yes);
        CHECK(truth(R"(extract(p, "run_[0-9]+") == "run_17")", r) ==
              Truth::Yes);
        CHECK(truth(R"q(extract(p, "job_([0-9]+)", 1) == "17")q", r) ==
              Truth::Unknown);
        CHECK(truth(R"q(extract(p, "run_([0-9]+)", 1) == "17")q",
                    R"({"p":5})") == Truth::Unknown);
        CHECK(has(error_of(R"q(extract(p, "run_([0-9]+)", 2) == "x")q"),
                  "group"));
        CHECK(has(error_of(R"(extract(p, "(a)\1") == "x")"), "dialect"));
    }

    TEST_CASE("like kinds agree with a reference matcher") {
        std::mt19937 rng(20260928);
        const dstd::String alphabet[] = {"a", "b", "c", "\xc3\xa9", "\n"};
        const char pattern_chars[] = {'a', 'b', 'c', '%', '_'};
        for (int round = 0; round < 3000; ++round) {
            dstd::String pat;
            for (int k = static_cast<int>(rng() % 6); k > 0; --k)
                pat += pattern_chars[rng() % 5];
            dstd::String s;
            for (int k = rng() % 8; k > 0; --k) s += alphabet[rng() % 5];
            const auto p = compile_like(pat, false, dstd::nullopt);
            REQUIRE(p);
            CAPTURE(pat);
            CAPTURE(s);
            CHECK((match(**p, s) == MatchResult::Yes) == like_ref(pat, s));
        }
    }

    TEST_CASE("the case-insensitive SIMD search agrees with a scalar one") {
        std::mt19937 rng(7);
        for (int round = 0; round < 2000; ++round) {
            dstd::String hay;
            for (int k = static_cast<int>(rng() % 200); k > 0; --k)
                hay += "aAbB!zZ"[rng() % 7];
            dstd::String needle;
            for (int k = 1 + rng() % 4; k > 0; --k) needle += "abz!"[rng() % 4];
            dstd::String lower = hay;
            for (char& c : lower) c = dstd::to_ascii_lower(c);
            const auto want = static_cast<std::int64_t>(lower.find(needle));
            const auto got = detail::substr_find_icase(hay, needle);
            CAPTURE(hay);
            CAPTURE(needle);
            CHECK(got == (want == static_cast<std::int64_t>(dstd::String::npos)
                              ? -1
                              : want));
        }
    }

    TEST_CASE("required literals") {
        auto lits = [](dstd::StringView re) {
            auto p = compile_regex(re, false);
            REQUIRE(p);
            return required_literals(**p);
        };
        CHECK(lits("cuda.*Memcpy") ==
              dstd::Vector<dstd::String>{"Memcpy", "cuda"});
        CHECK(lits("^MPI_(Send|Recv)$") == dstd::Vector<dstd::String>{"MPI_"});
        CHECK(lits("(abc)?xy") == dstd::Vector<dstd::String>{"xy"});
        CHECK(lits("(abc)+") == dstd::Vector<dstd::String>{"abc"});
        CHECK(lits("a|bcd").empty());
        CHECK(lits("(?i)abc").empty());
        CHECK(lits("ab\\.c") == dstd::Vector<dstd::String>{"ab.c"});
    }

    TEST_CASE("a required literal is in every row that matches") {
        struct Case {
            dstd::StringView pattern;
            dstd::StringView value;
        };
        for (const Case& c : {
                 Case{"\\012\\w", "\nz"},
                 Case{"\\cA1\\w",
                      "\x01"
                      "1z"},
                 Case{"\\061b\\w", "1bz"},
                 Case{"[\\Q]a\\E]\\w", "a\xCF\x80"},
                 Case{"\\x4(a)b\\w",
                      "\x04"
                      "abz"},
                 Case{"a{00}b\\w", "bz"},
                 Case{"a\\E*b\\w", "bz"},
                 Case{"a{0 }b\\w", "bz"},
             }) {
            CAPTURE(c.pattern);
            auto p = compile_regex(c.pattern, false);
            REQUIRE(p);
            CHECK(match(**p, c.value) == MatchResult::Yes);
        }
        // An escape or a brace hides no form that the dialect refuses.
        CHECK_FALSE(compile_regex("\\x4(?=a)", false));
        CHECK_FALSE(compile_regex("a{2(?=b)}", false));
        CHECK_FALSE(compile_regex("[\\c]](?=a)", false));
        CHECK(compile_regex("[\\c](?=a)]", false));
    }

    TEST_CASE("a counted repeat hides no other branch") {
        struct Case {
            dstd::StringView pattern;
            dstd::StringView value;
        };
        for (const Case& c : {Case{"d?y.{3}", "cydbx"},
                              {"bd?x.{3}", "dbxa--"},
                              {"d?y.{2}d?|xyd", "ybcdxbxb"},
                              {"xy\\W{2}|y..{2}[bc]", "ybdyxbabb"}}) {
            CAPTURE(c.pattern);
            auto p = compile_regex(c.pattern, false);
            REQUIRE(p);
            CHECK(match(**p, c.value) == MatchResult::Yes);
        }
    }

    TEST_CASE("each escape matches the same in a long value") {
        // A value of 256 bytes or more goes to Vectorscan; the answer must be
        // that of PCRE2 for each escape and class, whatever ends the value.
        static constexpr dstd::StringView ENDS[] = {
            "a",
            "S",
            "7",
            "_",
            "-",
            "\t",
            "\n",
            "\v",
            "\f",
            "\r",
            "\r\n",
            " ",
            "\x01",
            "\x1C",
            "\xC2\x85",
            "\xC2\xA0",
            "\xE1\x9A\x80",
            "\xE1\xA0\x8E",
            "\xE2\x80\x80",
            "\xE2\x80\xA8",
            "\xE2\x80\xA9",
            "\xE2\x80\xAF",
            "\xE2\x81\x9F",
            "\xE3\x80\x80",
            "\xEF\xBB\xBF",
            "\xC3\xA9",
            "\xC5\xBF",
            "\xE2\x84\xAA",
            "\xCC\x81",
            "\xD9\xA1",
            "\xC3",
        };
        dstd::Vector<dstd::String> atoms = {
            "\\pL",
            "\\PL",
            "\\p{Zs}",
            "\\P{Zs}",
            "\\p{Lu}",
            "\\x{A0}",
            "\\xA0",
            "\\N{U+A0}",
            "\\o{240}",
            "\\012",
            "[[:blank:]]",
            "[[:space:]]",
            "[[:^space:]]",
            "[[:cntrl:]]",
            "[[:graph:]]",
            "[[:print:]]",
            "[[:punct:]]",
            "[[:ascii:]]",
            "[[:word:]]",
            "[[:xdigit:]]",
            "[[:^alnum:]]",
            "[[:^upper:]]",
            "[^\\h\\v]",
            "[\\h7]",
            "[^a]",
            "[!-~]",
            ".",
            "^",
            "$",
        };
        for (int c = '!'; c <= '~'; ++c)
            for (const dstd::StringView form : {"\\", "[\\", "[^\\"}) {
                dstd::String atom(form);
                atom.push_back(static_cast<char>(c));
                if (form.size() > 1) atom.push_back(']');
                atoms.push_back(std::move(atom));
            }
        int compiled = 0;
        for (const dstd::String& atom : atoms)
            for (const dstd::StringView before : {"", "(?i)", "(?m)", "(?s)"})
                for (const dstd::StringView after : {"", "$"})
                    for (const bool bytes : {false, true}) {
                        const dstd::String pattern =
                            dstd::fmt<"{}A.*{}{}">(before, atom, after);
                        auto p = compile_regex(pattern, false, false, bytes);
                        if (!p) continue;
                        ++compiled;
                        CAPTURE(pattern);
                        CAPTURE(bytes);
                        for (const dstd::StringView end : ENDS)
                            for (const std::size_t pad : {3, 300}) {
                                dstd::String value = "A";
                                value.append(pad, 'x');
                                value += end;
                                CAPTURE(value);
                                CHECK(match(**p, value) ==
                                      detail::match_regex_pcre2(**p, value));
                            }
                    }
        CHECK(compiled > 1500);
    }

    TEST_CASE("a brace is a quantifier where PCRE2 reads one") {
        struct Case {
            dstd::StringView pattern;
            dstd::StringView yes;
            dstd::StringView no;
        };
        for (const Case& c : {Case{"^a{ 0, 2}b", "aab", "aaab"},
                              {"^a{ 0,1}$", "a", "aa"},
                              {"^a{\t2\t,\t}$", "aaa", "a"},
                              {"^a{ , 2 }$", "aa", "aaa"},
                              {"^a{ 2 }$", "aa", "a"},
                              {"^a{0,1,2}+$", "a{0,1,2}}", "aa"},
                              {"^a{0,1,2}?$", "a{0,1,2", "a"},
                              {"^a{,}b$", "a{,}b", "ab"},
                              {"^a{ }b$", "a{ }b", "ab"},
                              {"^a{1 2}$", "a{1 2}", "aa"},
                              {"^a{x}b$", "a{x}b", "ab"},
                              {"^{a}$", "{a}", "a"},
                              {"^(a|{b)$", "{b", "b"},
                              {"^a{0", "a{0", "aa"}}) {
            CAPTURE(c.pattern);
            auto p = compile_regex(c.pattern, false);
            REQUIRE(p);
            CHECK(match(**p, c.yes) == MatchResult::Yes);
            CHECK(match(**p, c.no) == MatchResult::No);
        }
        CHECK_FALSE(compile_regex("{2}", false));
        CHECK_FALSE(compile_regex("a|{ 1, 2}", false));
        CHECK_FALSE(compile_regex("a{ 1, 2}+", false));
        CHECK_FALSE(compile_regex("a{2}{2}", false));
        CHECK_FALSE(compile_regex("a{2,1}", false));
    }

    TEST_CASE("a multiline ^ matches after a newline at the end") {
        for (const std::size_t pad : {0, 300}) {
            const dstd::String value = dstd::String(pad, 'x') + "\n";
            CAPTURE(pad);
            for (const dstd::StringView pattern :
                 {"(?m)^", "(?m:^)", "(?ms)^.*?"}) {
                CAPTURE(pattern);
                auto p = compile_regex(pattern, false);
                REQUIRE(p);
                int count = 0;
                findall(**p, value, 0, [&](dstd::StringView) { ++count; });
                CHECK(count >= 2);
            }
            for (const dstd::StringView pattern :
                 {"(?ms)\\n^", "(?ms).*\\n^$", "(?ms).*\\n^\\z"}) {
                CAPTURE(pattern);
                auto p = compile_regex(pattern, false);
                REQUIRE(p);
                CHECK(match(**p, value) == MatchResult::Yes);
            }
            auto last = compile_regex("(?s).*\\n^", false);
            REQUIRE(last);
            CHECK(match(**last, value) == MatchResult::No);
        }
    }

    TEST_CASE("the literals and the engines never change an answer") {
        // A piece of a pattern and a text that it matches. The answer with the
        // required literals must be the answer without them, and the answer
        // for a long value that of PCRE2 alone.
        struct Piece {
            dstd::StringView pattern;
            dstd::StringView text;
        };
        static constexpr Piece PIECES[] = {
            {"\\012", "\n"},
            {"\\01", "\x01"},
            {"\\061", "1"},
            {"\\o{142}", "b"},
            {"\\o{ 142 }", "b"},
            {"\\x4", "\x04"},
            {"\\x41", "A"},
            {"\\x{42}", "B"},
            {"\\x{ 43 }", "C"},
            {"\\x{3C0}", "\xCF\x80"},
            {"\\cA", "\x01"},
            {"\\c\\", "\x1C"},
            {"\\c]", "\x1D"},
            {"\\c[", "\x1B"},
            {"\\N{U+44}", "D"},
            {"\\N", "q"},
            {"\\N{2}", "qq"},
            {"\\pL", "\xCF\x80"},
            {"\\p{L}", "a"},
            {"\\p{ Lu }", "A"},
            {"\\Qa.b\\E", "a.b"},
            {"\\Q(\\E", "("},
            {"\\Q\\E", ""},
            {"\\E", ""},
            {"[\\Q]a\\E]", "]"},
            {"[\\Qa]\\E\\]b]", "b"},
            {"[]a]", "]"},
            {"[^]a]", "b"},
            {"[\\E]a]", "]"},
            {"[^\\Q\\E]a]", "b"},
            {"[\\c]a]", "a"},
            {"[[:alpha:]]", "a"},
            {"[[:lower:]]", "\xCF\x80"},
            {"[[:a]", ":"},
            {"[[:x]y:]]", "xy:]]"},
            {"[[.a]", "."},
            {"[\\x{5D}b]", "]"},
            {"[\\]c]", "]"},
            {"[\\061]", "1"},
            {"\\\xC3\xA9", "\xC3\xA9"},
            {"\xC3\xA9", "\xC3\xA9"},
            {"ab", "ab"},
            {"1", "1"},
            {"b{2}", "bb"},
            {"b{0}", ""},
            {"b{00}", ""},
            {"b{0,1}", ""},
            {"b{,2}", ""},
            {"b{2 }", "bb"},
            {"b{0 }", ""},
            {"b{2x}", "b{2x}"},
            {"b{,}", "b{,}"},
            {"(b)?", ""},
            {"(cd)+", "cd"},
            {"(?:e|f)g", "fg"},
            {"\\w", "\xCF\x80"},
            {"\\h", "\xC2\xA0"},
            {"\\h", "\xE3\x80\x80"},
            {"[\\h]", "\xC2\xA0"},
            {"[^\\h]", "\xC2\x85"},
            {"\\H", "\xE2\x80\xA8"},
            {"\\v", "\xE2\x80\xA8"},
            {"\\v", "\xC2\x85"},
            {"[\\v]", "\xC2\x85"},
            {"\\V", "\xC2\xA0"},
            {"\\R", "\xE2\x80\xA8"},
            {"\\s", "\xC2\x85"},
            {"\\S", "\xC3\xA9"},
            {"\\X", "\xC3\xA9"},
            {"b{ 0, 1}", "b"},
            {"b{0,1,2}", "b{0,1,2}"},
            {"(?m)^", ""},
            {"$", "\n"},
            {"\\.", "."},
            {"\\#", "#"},
            {".*", "--"},
            {"s", "\xC5\xBF"},
            {"k", "\xE2\x84\xAA"},
            {"[r-t]", "\xC5\xBF"},
            {"[T-\\~]", "\xC5\xBF"},
            {"[\\t-z]", "\xE2\x84\xAA"},
            {"[d-f]", "E"},
            {"[^l-p]", "\xE2\x84\xAA"},
            {"[^a]", "S"},
            {"\xC3\x9F", "\xE1\xBA\x9E"},
        };
        static constexpr dstd::StringView QUANTIFIERS[] = {
            "", "", "", "", "?", "*", "+", "{0}", "{1,}", "\\E+", "\\E*"};
        std::mt19937 rng(20261229);
        const auto pick = [&rng](const auto& from) {
            return from[rng() % std::size(from)];
        };
        const dstd::String pad(300, 'x');
        int hits = 0;
        for (int i = 0; i < 20000; ++i) {
            dstd::String pattern, value;
            for (std::size_t n = 1 + rng() % 4; n > 0; --n) {
                const Piece piece = pick(PIECES);
                pattern += piece.pattern;
                pattern += pick(QUANTIFIERS);
                value += piece.text;
            }
            const bool icase = rng() % 3 == 0;
            CAPTURE(pattern);
            CAPTURE(value);
            CAPTURE(icase);
            auto p = compile_regex(pattern, icase);
            if (!p) continue;
            CompiledPattern plain = **p;
            plain.required.clear();
            const MatchResult want = match(plain, value);
            CHECK(match(**p, value) == want);
            hits += want == MatchResult::Yes;
            auto gap = compile_regex(dstd::fmt<"{}.*">(pattern), icase);
            if (!gap) continue;
            const dstd::String wide = dstd::fmt<"{}{}">(value, pad);
            CHECK(match(**gap, wide) == detail::match_regex_pcre2(**gap, wide));
        }
        CHECK(hits > 5000);
    }

    TEST_CASE("a pattern that ignores case has one answer at any length") {
        const dstd::String pad(300, 'x');
        for (const dstd::StringView re :
             {"A.*s$", "a.*[r-t]$", "a.*S", "a.*\\x73$"}) {
            CAPTURE(re);
            for (const bool inline_flag : {false, true}) {
                auto p = compile_regex(
                    inline_flag ? dstd::fmt<"(?i){}">(re) : dstd::String(re),
                    !inline_flag);
                REQUIRE(p);
                CHECK(match(**p, "ax\xC5\xBF") == MatchResult::Yes);
                CHECK(match(**p, dstd::fmt<"a{}\xC5\xBF">(pad)) ==
                      MatchResult::Yes);
            }
        }
        // Past the work limit of PCRE2, so Vectorscan gives the answer.
        const dstd::String row =
            "\xC3\xA9" + dstd::String(3000, 'a') + dstd::String(3000, 'b');
        auto gaps = compile_regex("a.*A.*b.*B.*[cd]", true);
        REQUIRE(gaps);
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
        CHECK(match(**gaps, row) == MatchResult::No);
#else
        CHECK(match(**gaps, row) == MatchResult::Limit);
#endif
        dstd::String event = "{\"name\":\"a";
        event += pad;
        event += "\xE2\x84\xAA\"}";
        CHECK(truth(R"(name ~* "A.*k$")", event) == Truth::Yes);
    }

    TEST_CASE("DataFrame str_like escapes with a backslash") {
        const dataframe::Series col = dataframe::Series::strings(
            dstd::Vector<dstd::StringView>{"50%", "50x", "h\xc3\xa9", "a\nb"});
        const dataframe::Series pct = col.str_like("50\\%");
        CHECK(pct.handle());
        CHECK(pct.all() == false);
        const dataframe::Series one = col.str_like("h_");
        const dataframe::Series nl = col.str_like("a%b");
        REQUIRE(one.handle());
        REQUIRE(nl.handle());
        CHECK(one.any());
        CHECK(nl.any());
        CHECK_FALSE(col.str_like("a\\b").handle());
    }
}

TEST_CASE("a catastrophic pattern retries on Vectorscan at any length") {
    auto p = compile_regex("^(a|aa)+$", false);
    REQUIRE(p);
    const dstd::String no = dstd::fmt<"{}!">(dstd::String(10000, 'a'));
    const dstd::String yes(10000, 'a');
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    CHECK(match(**p, no) == MatchResult::No);
    CHECK(match(**p, dstd::fmt<"{}!">(dstd::String(60, 'a'))) ==
          MatchResult::No);
#else
    CHECK(match(**p, no) == MatchResult::Limit);
    CHECK(match(**p, dstd::fmt<"{}!">(dstd::String(60, 'a'))) ==
          MatchResult::Limit);
#endif
    CHECK(match(**p, yes) == MatchResult::Yes);
}

#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
#include <hs.h>

TEST_CASE("a thread scans with any pattern after any other one") {
    // Each needs other parts of the scratch memory of Vectorscan.
    static constexpr dstd::StringView PATTERNS[] = {
        "[d-f]*.*",        "(?mi)^#?(?:e|f)g.*",          ".*[ -~]",
        "[#]+.*",          "(?:foo|#fg|bar)x.*x{3}",      "#.*(fg|x).*x$",
        "[a-f#]{1,40}g.*", "^(#|a)(f|b)(g|c).*x{20,30}$",
    };
    const dstd::String value = "#fg" + dstd::String(300, 'x');
    for (const dstd::StringView first : PATTERNS)
        for (const dstd::StringView second : PATTERNS) {
            CAPTURE(first);
            CAPTURE(second);
            dstd::Thread([&] {
                for (const dstd::StringView pattern : {first, second}) {
                    auto p = compile_regex(pattern, false);
                    REQUIRE(p);
                    CHECK(match(**p, value) == MatchResult::Yes);
                }
            }).join();
        }
}

TEST_CASE("a long value gets the answer of a short one") {
    const auto check = [](dstd::StringView pattern, dstd::StringView value,
                          MatchResult want, bool bytes = false) {
        auto p = compile_regex(pattern, false, false, bytes);
        REQUIRE(p);
        CAPTURE(pattern);
        CAPTURE(value);
        CHECK(match(**p, value) == want);
    };
    for (const std::size_t n : {200, 300, 5000}) {
        const dstd::String run(n, 'a');
        const dstd::StringView pair = "^c+cb[^x]{130,}a{20}.*";
        check(pair, dstd::fmt<"ccb{}">(run), MatchResult::Yes);
        check(pair, dstd::fmt<"cb{}">(run), MatchResult::No);
        check("\\p{L}\\Q(\\E.*", dstd::fmt<"a({}">(run), MatchResult::Yes);
        check("\\p{L}\\Q(\\E.*", dstd::fmt<"1({}">(run), MatchResult::No);
    }
    const dstd::StringView no_c =
        "[^\\x00\\x11\\x22\\x35\\x44\\x58c\\x79\\x8a\\x9b\\xac\\xbd]{1,1000}";
    const dstd::String either = dstd::fmt<
        "(foobar{}hatstand|teakettle{}"
        "badgerbrush).*">(no_c, no_c);
    const dstd::String tail(300, 'e');
    for (const std::size_t n : {3, 8, 30, 100}) {
        const dstd::String run(n, 'm');
        check(either, dstd::fmt<"foobar{}mmhatstand{}">(run, tail),
              MatchResult::Yes, true);
        check(either, dstd::fmt<"foobar{}cmhatstand{}">(run, tail),
              MatchResult::No, true);
    }
}

TEST_CASE("the engine path gives exact results") {
    auto m = [](dstd::StringView re, bool icase, dstd::StringView s,
                bool whole = false) {
        auto p = compile_regex(re, icase, whole);
        REQUIRE(p);
        return match(**p, s);
    };
    const dstd::String hard = dstd::fmt<"{}!">(dstd::String(10000, 'a'));
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    CHECK(m("^(a|aa)+$", false, hard) == MatchResult::No);
    CHECK(m("^(a|aa)+$", true, hard) == MatchResult::No);
#endif
    CHECK(m("^(a|aa)+$", false, dstd::String(10000, 'a')) == MatchResult::Yes);
    CHECK(m("^(a|aa)+$|!$", false, hard) == MatchResult::Yes);
    // A bad byte ends a gap, even in a long value.
    CHECK(m("a.*z", false,
            dstd::fmt<"a{}\xff{}z">(dstd::String(5000, 'b'),
                                    dstd::String(5000, 'b'))) ==
          MatchResult::No);
    CHECK(m("^(a|aa)+$", true, "AAA") == MatchResult::Yes);
    CHECK(m("b+", true, "aBBc") == MatchResult::Yes);
    CHECK(m("b", false, "aBBc") == MatchResult::No);
    CHECK(m("b", false, "abc", true) == MatchResult::No);
    CHECK(m("a|b", false, "b", true) == MatchResult::Yes);
    CHECK(m("a|b", false, "ab", true) == MatchResult::No);
    CHECK(m("a*", false, "xyz") == MatchResult::Yes);
    CHECK(m("", false, "") == MatchResult::Yes);
    CHECK(m("a.b", false, "a\nb") == MatchResult::No);
    CHECK(m("(?s)a.b", false, "a\nb") == MatchResult::Yes);
    CHECK(m("a$", false, "a\n") == MatchResult::Yes);
    CHECK(m("a$", false, "a\nb") == MatchResult::No);
    CHECK(m("(?m)a$", false, "a\nb") == MatchResult::Yes);
    CHECK(m("(?m)^b", false, "a\nb") == MatchResult::Yes);
    CHECK(m("^b", false, "a\nb") == MatchResult::No);
    CHECK(m("\\bfoo\\b", false, "a foo b") == MatchResult::Yes);
    CHECK(m("\\bfoo\\b", false, "afoo") == MatchResult::No);

    CHECK(m("caf\xc3\xa9", false, "un caf\xc3\xa9 noir") == MatchResult::Yes);
    CHECK(m("^.$", false, "\xc3\xa9") == MatchResult::Yes);
    CHECK(m("\xc3\xa9", true, "\xc3\x89") == MatchResult::Yes);
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    CHECK(m("^(a|aa)+$", false, dstd::fmt<"{}\xc3\xa9">(hard)) ==
          MatchResult::No);
#else
    CHECK(m("^(a|aa)+$", false, dstd::fmt<"{}\xc3\xa9">(hard)) ==
          MatchResult::Limit);
#endif
    CHECK(m("^(a|aa)+$", false, dstd::fmt<"{}\xc0\xaf">(hard)) ==
          MatchResult::Limit);

    CHECK(m("^a\\Xc$", false, "abc") == MatchResult::Yes);
    CHECK(m("^a\\Xc$", false, "ac") == MatchResult::No);
    CHECK(m("a\\Rb", false, "a\r\nb") == MatchResult::Yes);

    const dataframe::Series col =
        dataframe::Series::strings(dstd::Vector<dstd::StringView>{hard, "aa"});
    const dataframe::Series r = col.str_search("^(a|aa)+$");
    REQUIRE(r.handle());
#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
    CHECK_FALSE(r.is_null(0));
#endif
    CHECK_FALSE(r.is_null(1));
}

TEST_CASE("vectorscan links and scans") {
    hs_database_t* db = nullptr;
    hs_compile_error_t* err = nullptr;
    REQUIRE(hs_compile("a.c", HS_FLAG_SINGLEMATCH, HS_MODE_BLOCK, nullptr, &db,
                       &err) == HS_SUCCESS);
    hs_scratch_t* scratch = nullptr;
    REQUIRE(hs_alloc_scratch(db, &scratch) == HS_SUCCESS);
    auto count = [&](dstd::StringView s) {
        int hits = 0;
        hs_scan(
            db, s.data(), static_cast<unsigned>(s.size()), 0, scratch,
            [](unsigned, unsigned long long, unsigned long long, unsigned,
               void* ctx) {
                ++*static_cast<int*>(ctx);
                return 0;
            },
            &hits);
        return hits;
    };
    CHECK(count("xxabcxx") == 1);
    CHECK(count("xxabxx") == 0);
    hs_free_scratch(scratch);
    hs_free_database(db);
}
#endif

namespace {

dstd::String replace_with(dstd::StringView re, dstd::StringView to,
                          dstd::StringView s, MatchResult* res = nullptr) {
    auto p = compile_regex(re, false);
    REQUIRE(p.has_value());
    auto sub = compile_substitution(**p, to);
    REQUIRE_MESSAGE(sub.has_value(),
                    (sub ? dstd::String() : sub.error().message));
    dstd::String out;
    const MatchResult r = regex_replace(
        **p, *sub, s, [&](dstd::StringView piece) { out += piece; });
    if (res) *res = r;
    return out;
}

}  // namespace

TEST_CASE("capture_names lists named groups in group order") {
    auto p = compile_regex(R"re((a)(?<second>b)(c)(?<fourth>d)(?P<fifth>e))re",
                           false);
    REQUIRE(p.has_value());
    const auto names = capture_names(**p);
    REQUIRE(names.size() == 3);
    CHECK(names[0] == dstd::make_pair(std::size_t{2}, dstd::String("second")));
    CHECK(names[1] == dstd::make_pair(std::size_t{4}, dstd::String("fourth")));
    CHECK(names[2] == dstd::make_pair(std::size_t{5}, dstd::String("fifth")));
    auto none = compile_regex("(a)b", false);
    REQUIRE(none.has_value());
    CHECK(capture_names(**none).empty());
    auto lit = compile_contains("x", false);
    REQUIRE(lit.has_value());
    CHECK(capture_names(**lit).empty());
}

TEST_CASE("regex_replace substitution forms") {
    CHECK(replace_with(R"re((?<op>[a-z]+)64_(\d+))re", "${op}#$2",
                       "open64_17") == "open#17");
    CHECK(replace_with("(a)(b)", "$2$1", "ab") == "ba");
    CHECK(replace_with("(a)", "${1}0", "a") == "a0");
    CHECK(replace_with("a", "[$0]", "xax") == "x[a]x");
    CHECK(replace_with("a", "$$1", "a") == "$1");
    CHECK(replace_with("/+", "/", "/a//b///c") == "/a/b/c");
    CHECK(replace_with("a", "", "banana") == "bnn");
}

TEST_CASE("regex_replace no match keeps the string") {
    MatchResult r;
    CHECK(replace_with("z", "y", "abc", &r) == "abc");
    CHECK(r == MatchResult::No);
    CHECK(replace_with("a", "b", "a", &r) == "b");
    CHECK(r == MatchResult::Yes);
}

TEST_CASE("a match can follow an empty one, as in Python's re") {
    // The expected text is that of re.sub.
    CHECK(replace_with("\\w*?", "-", "a") == "---");
    CHECK(replace_with("\\w*?", "-", "\xCF\x80") == "---");
    CHECK(replace_with("x*", "-", "abxd") == "-a-b--d-");
    CHECK(replace_with("|a", "-", "ba") == "-b---");
    CHECK(replace_with("\\b|a", "-", "a") == "---");
    const auto count = [](dstd::StringView re, dstd::StringView s) {
        auto p = compile_regex(re, false);
        REQUIRE(p);
        int n = 0;
        findall(**p, s, 0, [&n](dstd::StringView) { ++n; });
        return n;
    };
    CHECK(count("\\w*?", "baac") == 9);
    CHECK(count("a*", "baac") == 4);
    CHECK(count("a|", "baac") == 5);
    CHECK(count("|a", "baac") == 7);
    CHECK(count("(a)?", "baac") == 5);
    CHECK(count("\\b", "a") == 2);
    // Without its JIT, as under Valgrind and in WebAssembly, PCRE2 finds no
    // empty match before a byte that is no UTF-8.
#if !defined(DFTRACER_UTILS_VALGRIND_MODE) && !defined(__EMSCRIPTEN__)
    CHECK(count("x*", "\xFF") == 2);
#endif
}

TEST_CASE("regex_replace empty matches advance one character") {
    CHECK(replace_with("x*", "-", "ab") == "-a-b-");
    CHECK(replace_with("x*", "-", "") == "-");
    CHECK(replace_with("x*", "-", "\xC3\xA9z") == "-\xC3\xA9-z-");
    CHECK(replace_with("b*", "-", "abba") == "-a--a-");
}

TEST_CASE("regex_replace unset group inserts nothing") {
    CHECK(replace_with("(a)|(b)", "[$1|$2]", "ab") == "[a|][|b]");
}

TEST_CASE("regex_replace invalid UTF-8 never matches the bad bytes") {
    CHECK(replace_with("a", "X",
                       "a\xFF"
                       "a") == "X\xFFX");
    CHECK(replace_with(".", "X", "\xFF") == "\xFF");
}

TEST_CASE("compile_substitution rejects bad templates") {
    auto p = compile_regex("(?<n>a)", false);
    REQUIRE(p.has_value());
    auto bad = [&](dstd::StringView to) {
        return compile_substitution(**p, to);
    };
    auto g2 = bad("x$2");
    REQUIRE(!g2.has_value());
    CHECK(g2.error().message.find("group 2") != dstd::String::npos);
    CHECK(g2.error().offset == 1);
    auto name = bad("${nope}");
    REQUIRE(!name.has_value());
    CHECK(name.error().message.find("nope") != dstd::String::npos);
    CHECK(!bad("${5}").has_value());
    CHECK(!bad("$10").has_value());
    CHECK(!bad("$").has_value());
    CHECK(!bad("a$x").has_value());
    CHECK(!bad("${").has_value());
    CHECK(!bad("${}").has_value());
    CHECK(!bad("${n").has_value());
    CHECK(bad("${n}$1$$").has_value());
    auto lit = compile_contains("x", false);
    REQUIRE(lit.has_value());
    CHECK(!compile_substitution(**lit, "y").has_value());
}
