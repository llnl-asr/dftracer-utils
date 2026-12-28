// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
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
    const MatchResult r = regex_replace(**p, *sub, s, out);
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
